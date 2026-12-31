//! Database contract tests for `perennial_end_task_run` (`core/store/baseline/0004_task_functions.sql`).
//!
//! Exercises the sole SQL writer to `perennial_task_run_ends` and
//! `perennial_task_run_superseded_attempts` directly against PostgreSQL 18.2:
//! - all four terminal outcomes (`Completed`, `Failed`, `Cancelled`, `DeadlinePassed`)
//!   with paired `perennial_feed_pending` events;
//! - `state = 5` stop-request cancel override (`stop_cause = 3, 7`) blocking both
//!   completion results and retries;
//! - permit stripe return, run-limit waiter promotion, and `perennial_run_change_notices`
//!   emission;
//! - `Once` timed `keep` and `Once.forever` (`keep IS NULL -> expires_at = 'infinity'`);
//! - idempotent duplicate call (`ALREADY_APPLIED`) for both terminal ends and retries,
//!   `LOST_CLAIM`, `SOURCE_STATE_CONFLICT`, and `TASK_ABSENT`;
//! - retry audit row in `perennial_task_run_superseded_attempts` with preserved run-limit place.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, ChildProcessExitKind, RunEndKind, SeatEndCode,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::{SendOnce, TaskRunOrigin};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, send_task_with_lineage, DurableSendLineage, NoticeDrain, RerunLineage,
    SendItemOutcome, SendMode, SendTaskLineage,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

async fn seed_all_codes(fx: &TaskSendFixture) {
    let mut codes: Vec<&str> = BuiltInCode::ALL.iter().map(|c| c.as_str()).collect();
    codes.push("TASK_CANCELLED");
    codes.push("CANCELLED_BY_RUN");
    codes.push("CUSTOM_ERR");
    for (idx, code) in codes.iter().enumerate() {
        sql::query(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
        )
        .bind(8100 + idx as i32)
        .bind(*code)
        .execute(&fx.pool)
        .await
        .unwrap();
    }
}

async fn send_task_plain(
    fx: &TaskSendFixture,
    task_name: &str,
    max_attempts: i16,
    once: Option<SendOnce>,
    declared_run_limit: Option<DeclaredRunLimitBinding>,
) -> Uuid {
    let cfg = PrepareSendConfig::default();
    let mut item = TaskSendItem::new(task_name, fx.period_14d_class, b"{\"k\":1}".to_vec());
    item.max_attempts = max_attempts;
    item.once = once;
    item.declared_run_limit = declared_run_limit;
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

async fn mark_begun(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
    sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, \
             worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), \
             begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', \
             claims = 1 \
         WHERE task_run_id = $1 \
         RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn end_task_run_covers_all_four_outcomes_and_feed_events() {
    let fx = TaskSendFixture::new().await;
    seed_all_codes(&fx).await;

    let id_ok = send_task_plain(&fx, "plain_task", 1, None, None).await;
    let gen_ok = mark_begun(&fx, id_ok).await;

    let id_fail = send_task_plain(&fx, "plain_task", 1, None, None).await;
    let gen_fail = mark_begun(&fx, id_fail).await;

    let id_cancel = send_task_plain(&fx, "plain_task", 1, None, None).await;
    let id_exp = send_task_plain(&fx, "plain_task", 1, None, None).await;

    let before_feed: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial.perennial_feed_pending")
            .fetch_one(&fx.pool)
            .await
            .unwrap();

    // 1. Completed
    let st_ok: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 1::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_result => $5 \
         )",
    )
    .bind(id_ok)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_ok)
    .bind(&b"\x00done"[..])
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_ok, "APPLIED");

    // 2. Failed
    let st_fail: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'CUSTOM_ERR', \
             p_error_message => 'boom', p_error_data => $5 \
         )",
    )
    .bind(id_fail)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_fail)
    .bind(&b"\x00{\"e\":1}"[..])
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_fail, "APPLIED");

    // 3. Cancelled from waiting (state = 1)
    let st_cancel: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 3::smallint, p_outcome => 3::smallint, \
             p_error_code => 'TASK_CANCELLED' \
         )",
    )
    .bind(id_cancel)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_cancel, "APPLIED");

    // 4. DeadlinePassed (outcome = 4, ended_by = 5)
    let st_exp: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 5::smallint, p_outcome => 4::smallint, \
             p_error_code => 'DEADLINE_PASSED_BEFORE_ATTEMPT' \
         )",
    )
    .bind(id_exp)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_exp, "APPLIED");

    for (id, expected_outcome) in [
        (id_ok, RunEndKind::Completed.to_db_code()),
        (id_fail, RunEndKind::Failed.to_db_code()),
        (id_cancel, RunEndKind::Cancelled.to_db_code()),
        (id_exp, RunEndKind::DeadlinePassed.to_db_code()),
    ] {
        let out: i16 = sql::query_scalar(
            "SELECT outcome FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1 AND retention_class_id = $2",
        )
        .bind(id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(out, expected_outcome);
    }

    let after_feed: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial.perennial_feed_pending")
            .fetch_one(&fx.pool)
            .await
            .unwrap();
    assert_eq!(after_feed - before_feed, 4);
}

#[tokio::test]
async fn state_5_stop_request_overrides_worker_completion_and_blocks_retry() {
    let fx = TaskSendFixture::new().await;
    seed_all_codes(&fx).await;

    // Case A: stop_cause = 3 (TASK_CANCELLED), worker attempts Completed with result.
    let id_a = send_task_plain(&fx, "plain_task", 3, None, None).await;
    let gen_a = mark_begun(&fx, id_a).await;
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 3, \
             stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(id_a)
    .execute(&fx.pool)
    .await
    .unwrap();

    let st_a: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 1::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_result => $5 \
         )",
    )
    .bind(id_a)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_a)
    .bind(&b"\x00ignored"[..])
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_a, "APPLIED");

    let (out_a, by_a, code_a, res_a): (i16, i16, String, Option<Vec<u8>>) = sql::query_as(
        "SELECT e.outcome, e.ended_by, c.code, e.result \
         FROM perennial.perennial_task_run_ends e \
         JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
         WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
    )
    .bind(id_a)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(out_a, RunEndKind::Cancelled.to_db_code());
    assert_eq!(by_a, AttemptEndedBy::TaskRunCancel.to_db_code());
    assert_eq!(code_a, "TASK_CANCELLED");
    assert!(res_a.is_none());

    // Case B: stop_cause = 7 (CANCELLED_BY_RUN), worker attempts Failed with retry = true.
    let id_b = send_task_plain(&fx, "plain_task", 5, None, None).await;
    let gen_b = mark_begun(&fx, id_b).await;
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 7, \
             stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(id_b)
    .execute(&fx.pool)
    .await
    .unwrap();

    let (st_b, next_att_b): (String, Option<i16>) = sql::query_as(
        "SELECT write_status, next_attempt FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'CUSTOM_ERR', \
             p_retry => true, p_retry_delay => interval '1 second' \
         )",
    )
    .bind(id_b)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_b)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_b, "APPLIED");
    assert!(next_att_b.is_none(), "state 5 must block retry");

    let (out_b, by_b, code_b): (i16, i16, String) = sql::query_as(
        "SELECT e.outcome, e.ended_by, c.code \
         FROM perennial.perennial_task_run_ends e \
         JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
         WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
    )
    .bind(id_b)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(out_b, RunEndKind::Cancelled.to_db_code());
    assert_eq!(by_b, AttemptEndedBy::TaskRunCancelByRun.to_db_code());
    assert_eq!(code_b, "CANCELLED_BY_RUN");
}

#[tokio::test]
async fn end_task_run_returns_permits_wakes_run_limit_waiter_and_emits_change_notice() {
    let fx = TaskSendFixture::new().await;
    seed_all_codes(&fx).await;

    // Send 3 runs sharing whole run limit ("wait_whole", max_open = 2) on queue "capped":
    // run1 & run2 hold the 2 places (state = 1), run3 waits in state = 6!
    let lim = DeclaredRunLimitBinding::whole("wait_whole");
    let run1 = send_task_plain(&fx, "capped_limited_task", 1, None, Some(lim.clone())).await;
    let _run2 = send_task_plain(&fx, "capped_limited_task", 1, None, Some(lim.clone())).await;
    let run3 = send_task_plain(&fx, "capped_limited_task", 1, None, Some(lim)).await;

    let run3_state_before: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(run3)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(run3_state_before, 6);

    // Give run1 a queue permit pool stripe on "capped" (stripes are 1-based) and mark begun.
    let queue_pool_id = fx.ids.queue_permit_pools["capped"];
    let free_before: i32 = sql::query_scalar(
        "UPDATE perennial.perennial_queue_permit_stripes SET free = free - 1 \
         WHERE pool_id = $1 AND stripe = 1 RETURNING free",
    )
    .bind(queue_pool_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let gen1: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', \
             claims = 1, queue_stripe = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(run1)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    // Register an end-change waiter (target_kind = 1, fact_kind = 1) on run1.
    let watcher_wf = mint_task_id().unwrap();
    sql::query(
        "INSERT INTO perennial.perennial_run_change_waiters \
         (target_id, waiter_run_id, waiter_step_seq, value_name_id, \
          waiter_retention_class_id, target_kind, fact_kind) \
         VALUES ($1, $2, 1, 0, $3, 1, 1)",
    )
    .bind(run1)
    .bind(watcher_wf)
    .bind(fx.period_14d_class)
    .execute(&fx.pool)
    .await
    .unwrap();

    let st: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 1::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint \
         )",
    )
    .bind(run1)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen1)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st, "APPLIED");

    // 1. Permit stripe returned (+1).
    let free_after: i32 = sql::query_scalar(
        "SELECT free FROM perennial.perennial_queue_permit_stripes WHERE pool_id = $1 AND stripe = 1",
    )
    .bind(queue_pool_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(free_after, free_before + 1);

    // 2. Run-limit waiter promoted from state = 6 -> state = 1.
    let run3_state_after: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(run3)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(run3_state_after, 1);

    // 3. End-change notice written to perennial_run_change_notices.
    let notice_count: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_run_change_notices \
         WHERE target_id = $1 AND target_kind = 1 AND fact_kind = 1 AND value_name_id = 0",
    )
    .bind(run1)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(notice_count, 1);
}

#[tokio::test]
async fn once_idempotency_transitions_timed_keep_and_once_forever_infinity() {
    let fx = TaskSendFixture::new().await;
    seed_all_codes(&fx).await;

    let timed = send_task_plain(
        &fx,
        "plain_task",
        1,
        Some(SendOnce::new("sql-once-timed", 120).unwrap()),
        None,
    )
    .await;
    let gen_timed = mark_begun(&fx, timed).await;

    let forever = send_task_plain(
        &fx,
        "plain_task",
        1,
        Some(SendOnce::forever("sql-once-forever").unwrap()),
        None,
    )
    .await;
    let gen_forever = mark_begun(&fx, forever).await;

    for (id, gen) in [(timed, gen_timed), (forever, gen_forever)] {
        let st: String = sql::query_scalar(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, p_outcome => 1::smallint, \
                 p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
                 p_ended_how => 19::smallint \
             )",
        )
        .bind(id)
        .bind(fx.period_14d_class)
        .bind(fx.ids.worker_id)
        .bind(gen)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(st, "APPLIED");
    }

    let timed_ok: bool = sql::query_scalar(
        "SELECT state = 2 AND end_kind = 1 AND expires_at < 'infinity'::timestamptz \
         FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
    )
    .bind(timed)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(timed_ok);

    let forever_ok: bool = sql::query_scalar(
        "SELECT state = 2 AND end_kind = 1 AND expires_at = 'infinity'::timestamptz \
         FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
    )
    .bind(forever)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(forever_ok);
}

/// The lineage that writes a task run of `origin`, with `source` as the run
/// that the lineage names. `None`: a plain send, which has no lineage.
///
/// Panics for an origin that holds no idempotency key: no keyed send writes it.
fn lineage_of_keyed_origin(origin: TaskRunOrigin, source: Uuid) -> Option<SendTaskLineage> {
    match origin {
        TaskRunOrigin::Send => None,
        TaskRunOrigin::Rerun => Some(SendTaskLineage::Rerun(RerunLineage {
            rerun_of_task_run_id: source,
            rerun_root_task_run_id: source,
        })),
        TaskRunOrigin::SentByDurableFunction => {
            Some(SendTaskLineage::SentByDurableRun(DurableSendLineage {
                sent_by_workflow_run_id: source,
                sent_by_step_seq: 1,
            }))
        }
        TaskRunOrigin::SentByTaskRun => Some(SendTaskLineage::SentByTaskRun {
            task_run_id: source,
        }),
        TaskRunOrigin::ScheduleFire
        | TaskRunOrigin::WorkflowStep
        | TaskRunOrigin::StepHook
        | TaskRunOrigin::RunHook => {
            panic!("a run of origin {} holds no key", origin.as_str())
        }
    }
}

/// Every origin that may hold an idempotency key closes its key row when its
/// run ends: the keep window starts at the end, whoever sent the run.
#[tokio::test]
async fn the_key_of_each_origin_that_may_hold_one_closes_at_the_end_of_its_run() {
    let fx = TaskSendFixture::new().await;
    seed_all_codes(&fx).await;
    let source = send_task_plain(&fx, "plain_task", 1, None, None).await;

    let mut open_after_end = Vec::new();
    for origin in TaskRunOrigin::ALL
        .into_iter()
        .filter(|origin| origin.allows_idempotency_key())
    {
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"k\":1}".to_vec());
        item.once = Some(SendOnce::new(format!("key-of-{}", origin.as_str()), 120).unwrap());
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let answer = send_task_with_lineage(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            lineage_of_keyed_origin(origin, source),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let run = match answer.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("{}: expected Sent, got {other:?}", origin.as_str()),
        };
        let stored_origin: i16 =
            sql::query_scalar("SELECT origin FROM perennial.perennial_task_runs WHERE id = $1")
                .bind(run)
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(stored_origin, origin.to_db_code());

        let generation = mark_begun(&fx, run).await;
        let status: String = sql::query_scalar(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, p_outcome => 1::smallint, \
                 p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
                 p_ended_how => 19::smallint \
             )",
        )
        .bind(run)
        .bind(fx.period_14d_class)
        .bind(fx.ids.worker_id)
        .bind(generation)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(status, "APPLIED", "{}", origin.as_str());

        let closed: bool = sql::query_scalar(
            "SELECT state = 2 AND end_kind = 1 AND isfinite(expires_at) \
             FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
        )
        .bind(run)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        if !closed {
            open_after_end.push(origin.as_str());
        }
    }
    assert_eq!(
        open_after_end,
        Vec::<&str>::new(),
        "origins whose key row stayed open after the end of the run"
    );
}

#[tokio::test]
async fn idempotent_duplicate_call_lost_claim_conflict_absent_and_superseded_audit_row() {
    let fx = TaskSendFixture::new().await;
    seed_all_codes(&fx).await;

    let queue_id = fx.ids.queues["default"];
    let isolated_route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];

    // 1. TaskAbsent
    let st_absent: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 1::smallint, \
             p_worker_id => $3, p_claim_generation => 1::bigint, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint \
         )",
    )
    .bind(mint_task_id().unwrap())
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_absent, "TASK_ABSENT");

    // 2. Claimed (state = 2) -> SOURCE_STATE_CONFLICT with matching fence, LOST_CLAIM with wrong gen.
    let id_claimed = send_task_plain(&fx, "plain_task", 2, None, None).await;
    let gen_claimed: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 2, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), lease_until = perennial.perennial_now() + interval '60 seconds', \
             claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(id_claimed)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let st_conflict: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 1::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint \
         )",
    )
    .bind(id_claimed)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_claimed)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_conflict, "SOURCE_STATE_CONFLICT");

    let st_lost: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 1::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint \
         )",
    )
    .bind(id_claimed)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_claimed + 77)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st_lost, "LOST_CLAIM");

    // 3. Retry writes perennial_task_run_superseded_attempts audit row & keeps run-limit place;
    //    duplicate call returns ALREADY_APPLIED with next_attempt = 2!
    let lim = DeclaredRunLimitBinding::whole("wait_whole");
    let id_retry = send_task_plain(&fx, "wait_whole_task", 3, None, Some(lim)).await;
    let gen_retry = mark_begun(&fx, id_retry).await;

    type EndTaskRunTuple = (
        String,
        Option<DateTime<Utc>>,
        Option<i16>,
        Option<DateTime<Utc>>,
    );

    let (st1, ended1, next1, due1): EndTaskRunTuple = sql::query_as(
        "SELECT write_status, ended_at, next_attempt, retry_due_at \
         FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => $5, p_exit_kind => $6, p_exit_value => 9, \
             p_error_code => 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS', \
             p_error_message => 'shared child killed', \
             p_retry => true, p_retry_delay => interval '3 seconds', \
             p_retry_route_id => $7, p_next_suspect_count => 1::smallint \
         )",
    )
    .bind(id_retry)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_retry)
    .bind(SeatEndCode::LostWithSharedChildProcess.to_db_code())
    .bind(ChildProcessExitKind::OsSignal.to_db_code())
    .bind(isolated_route_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st1, "APPLIED");
    assert_eq!(next1, Some(2));
    assert!(ended1.is_some() && due1.is_some());

    // Audit row present in perennial_task_run_superseded_attempts.
    let (sup_how, sup_exit_kind, sup_exit_val): (i16, Option<i16>, Option<i32>) = sql::query_as(
        "SELECT ended_how, exit_kind, exit_value \
         FROM perennial.perennial_task_run_superseded_attempts \
         WHERE task_run_id = $1 AND retention_class_id = $2 AND attempt = 1",
    )
    .bind(id_retry)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(
        sup_how,
        SeatEndCode::LostWithSharedChildProcess.to_db_code()
    );
    assert_eq!(
        sup_exit_kind,
        Some(ChildProcessExitKind::OsSignal.to_db_code())
    );
    assert_eq!(sup_exit_val, Some(9));

    // Held run-limit place kept across retry.
    let place_kept: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_run_limit_places WHERE holder_id = $1",
    )
    .bind(id_retry)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(place_kept, 1);

    // Duplicate call with same fence reconciles as ALREADY_APPLIED with identical metadata!
    let (st2, ended2, next2, due2): EndTaskRunTuple = sql::query_as(
        "SELECT write_status, ended_at, next_attempt, retry_due_at \
         FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => $5, p_exit_kind => $6, p_exit_value => 9, \
             p_error_code => 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS', \
             p_retry => true, p_retry_delay => interval '3 seconds' \
         )",
    )
    .bind(id_retry)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen_retry)
    .bind(SeatEndCode::LostWithSharedChildProcess.to_db_code())
    .bind(ChildProcessExitKind::OsSignal.to_db_code())
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(st2, "ALREADY_APPLIED");
    assert_eq!((ended2, next2, due2), (ended1, next1, due1));
}

/// The proof that one direct item gets the same end alone as in a batch; the
/// file states its method.
const DIRECT_END_PROOF_SQL: &str = include_str!("cases/direct_end_proof.sql");

/// What the call of a case of `direct_end_proof.sql` answers.
#[derive(Debug, Clone, Copy)]
enum DirectEndAnswer {
    /// The end is written: one end row, one feed event and one `task_done`
    /// notice.
    Applied,
    /// The call fails with this SQLSTATE and writes nothing.
    Refused(&'static str),
    /// The attempt of the call has a row already. The call writes nothing
    /// and answers this status from the statements of a batch.
    ThereAlready(&'static str),
}

/// Whether the call of two items of a case scans the attempt queue.
#[derive(Debug, Clone, Copy)]
enum BatchQueueScans {
    /// The call fails at the check of its arguments, before its first read.
    None,
    Some,
}

/// One case of `direct_end_proof.sql`.
#[derive(Debug, Clone, Copy)]
struct DirectEndCase {
    /// The name of the case, with `_` for each space.
    name: &'static str,
    answer: DirectEndAnswer,
    /// The change notices of the task run after the call.
    change_notices: u8,
    batch: BatchQueueScans,
}

impl DirectEndCase {
    /// A case whose end is written, with no run that waits for it.
    const fn applied(name: &'static str) -> Self {
        Self {
            name,
            answer: DirectEndAnswer::Applied,
            change_notices: 0,
            batch: BatchQueueScans::Some,
        }
    }

    /// A case whose call fails with `sqlstate`.
    const fn refused(name: &'static str, sqlstate: &'static str, batch: BatchQueueScans) -> Self {
        Self {
            name,
            answer: DirectEndAnswer::Refused(sqlstate),
            change_notices: 0,
            batch,
        }
    }

    /// A case whose attempt has a row already: both calls answer `status`.
    const fn there_already(name: &'static str, status: &'static str) -> Self {
        Self {
            name,
            answer: DirectEndAnswer::ThereAlready(status),
            change_notices: 0,
            batch: BatchQueueScans::Some,
        }
    }

    /// The line of the case: both calls answer and write the same. The call
    /// of one item scans no entry of the attempt queue, but for an attempt
    /// that has a row already. Pure.
    fn line(&self) -> String {
        let (answer, written, alone) = match self.answer {
            DirectEndAnswer::Applied => ("APPLIED".to_owned(), 1, "none"),
            DirectEndAnswer::Refused(sqlstate) => (format!("ERROR_{sqlstate}"), 0, "none"),
            DirectEndAnswer::ThereAlready(status) => (status.to_owned(), 0, "some"),
        };
        let batch = match self.batch {
            BatchQueueScans::None => "none",
            BatchQueueScans::Some => "some",
        };
        format!(
            "DIRECTEND case={} answer={answer} same_answer=t same_end_row=t same_events=t \
             same_notices=t same_change_notices=t same_waiting_run_notices=t end_rows={written} \
             events={written} notices={written} change_notices={} ends_after_begin=t \
             queue_reads_alone={alone} queue_reads_in_a_batch={batch}",
            self.name, self.change_notices,
        )
    }

    /// The line of the repeat of a case that wrote an end: both calls answer
    /// the stored end, nothing more is written, and the call of one item
    /// takes the statements of a batch. A case that wrote no end has no
    /// repeat. Pure.
    fn line_of_the_repeat(&self) -> Option<String> {
        match self.answer {
            DirectEndAnswer::Applied => Some(format!(
                "DIRECTENDAGAIN case={} answer=ALREADY_APPLIED same_answer=t \
                 answers_the_stored_end_time=t nothing_more_written=t queue_reads_alone=some",
                self.name,
            )),
            DirectEndAnswer::Refused(_) | DirectEndAnswer::ThereAlready(_) => None,
        }
    }
}

/// The cases of `direct_end_proof.sql`, in its order.
const DIRECT_END_CASES: [DirectEndCase; 21] = [
    DirectEndCase::applied("an_inline_step_that_succeeds"),
    DirectEndCase::applied("a_database_step_that_succeeds"),
    DirectEndCase::applied("an_inline_step_that_fails_for_good"),
    DirectEndCase::applied("a_third_attempt_that_fails_for_good"),
    DirectEndCase::applied("a_success_with_the_time_of_the_caller"),
    DirectEndCase::applied("a_time_of_the_caller_before_the_begin"),
    DirectEndCase::applied("a_begin_time_before_the_claim"),
    DirectEndCase::applied("a_lost_attempt_that_the_recovery_ends"),
    DirectEndCase::applied("an_attempt_that_the_stop_of_the_run_ends"),
    DirectEndCase::applied("a_step_that_ends_between_two_attempts"),
    DirectEndCase::applied("no_attempt_named_beside_the_facts_of_an_attempt"),
    DirectEndCase::applied("a_success_that_names_an_error_code"),
    DirectEndCase {
        change_notices: 1,
        ..DirectEndCase::applied("a_step_whose_end_a_run_waits_for")
    },
    DirectEndCase::there_already("an_attempt_that_is_superseded_already", "ALREADY_APPLIED"),
    DirectEndCase::refused(
        "an_error_code_that_is_not_registered",
        "22H02",
        BatchQueueScans::Some,
    ),
    DirectEndCase::refused(
        "a_failure_with_no_error_code",
        "22H02",
        BatchQueueScans::Some,
    ),
    DirectEndCase::refused(
        "an_ended_by_code_out_of_range",
        "P0001",
        BatchQueueScans::None,
    ),
    DirectEndCase::refused(
        "a_direct_invocation_out_of_range",
        "P0001",
        BatchQueueScans::None,
    ),
    DirectEndCase::refused(
        "an_id_of_a_day_with_no_leaf",
        "23514",
        BatchQueueScans::Some,
    ),
    DirectEndCase::refused("no_outcome", "23502", BatchQueueScans::Some),
    DirectEndCase::refused(
        "a_seat_end_that_the_rules_of_the_row_refuse",
        "23514",
        BatchQueueScans::Some,
    ),
];

/// `perennial_end_task_run_batch` ends one direct step attempt that asks for no
/// retry in its early branch. For each case of `direct_end_proof.sql` the call
/// of one item answers and writes what the call of two items answers and
/// writes for the same facts: the answer or the error, the end row, the feed
/// event and the notices. The call of one item scans no entry of the attempt
/// queue. A repeated call answers the stored end, from the statements of a
/// batch.
#[tokio::test]
async fn one_direct_item_ends_in_the_early_branch_as_in_a_batch() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(DIRECT_END_PROOF_SQL)
        .await
        .expect("install the functions of the proof");

    let lines: Vec<String> = client
        .query("SELECT line FROM dep.lines()", &[])
        .await
        .expect("run the cases of the proof")
        .iter()
        .map(|row| row.get(0))
        .collect();

    let expected: Vec<String> = DIRECT_END_CASES
        .iter()
        .flat_map(|case| std::iter::once(case.line()).chain(case.line_of_the_repeat()))
        .collect();
    assert_eq!(lines, expected);
}
