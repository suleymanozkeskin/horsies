//! Tests of `durable::inline_step::cost_proof_tests::proof_3_lost_answer` that use the layer worker.

use chrono::{DateTime, Utc};
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, StatementFailure, WorkDeadline,
};
use perennial_core_db::db_test_support::reply_relay::{Passing, ReplyRelay};
use perennial_core_durable::durable::inline_step::cost_proof_tests::{
    begin_one_inline_step_in_db, read_end_row_counts, run_folded_end_on, EndRowCounts,
    FoldedEndCall, InlineRunLeaves,
};
use perennial_core_durable::durable::inline_step::LOCK_RUN_CHECKOUT;
use perennial_core_durable::durable::tests::DurableFixture;
use perennial_core_durable::durable_test_support::proxy_pools::warm_plaintext_proxy_pool;
use perennial_core_model::catalog::{AttemptEndedBy, RunEndKind, SeatEndCode};
use perennial_core_store::broker::core_rows::{
    checkout_batch, query_unnamed_in, roll_back, StatementLog,
};
use perennial_core_store::broker::pools::transaction_mode_core_pool_for_test_url;
use perennial_core_store::broker::terminalization::{
    end_direct_step_task_in_tx, DirectStepTaskEnd, EndBatchTime, EndTaskRunItemOutcome,
};
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_postgres::Client;
use uuid::Uuid;

fn direct_end_of(call: &FoldedEndCall) -> DirectStepTaskEnd<'_> {
    DirectStepTaskEnd {
        task_run_id: call.task_run_id,
        workflow_run_id: call.workflow_run_id,
        retention_class_id: call.retention_class_id,
        invocation: 2,
        task_name_id: call.task_name_id,
        worker_id: call.worker_id,
        claim_generation: call.claim_generation,
        claimed_at: call.claimed_at,
        began_at: call.began_at,
        attempt: call.attempt,
        ended_by: AttemptEndedBy::Worker,
        outcome: RunEndKind::Completed,
        ended_how: SeatEndCode::BodyEnded,
        exit_facts: None,
        result: Some(&call.envelope),
        error_code: None,
        error_message: None,
        error_data: None,
        retry: None,
        time: EndBatchTime::ReadByTheEnd,
    }
}

/// Runs the resend flow after a cut: first tries the folded autocommit end
/// statement; if `ON CONFLICT DO NOTHING` returned `ended_at = None`,
/// classifies through `perennial_end_task_run_batch` + `recorded_rank_in`.
async fn resend_folded_end_with_fallback(
    pool: &CorePool,
    leaves: &InlineRunLeaves,
    call: &FoldedEndCall,
) -> (DateTime<Utc>, i32, bool) {
    let deadline = pool.worker_parent_work_deadline();
    let answer = run_folded_end_on(pool, leaves, call, deadline)
        .await
        .expect("resend succeeds");
    assert!(answer.read_committed && answer.claim_held);
    if let (Some(ended_at), Some(rank)) = (answer.ended_at, answer.ended_rank) {
        return (ended_at, rank, false);
    }
    let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline)
        .await
        .expect("checkout fallback");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin fallback");
    let end = direct_end_of(call);
    let outcome = end_direct_step_task_in_tx(&mut tx, StatementLog::Off, &end, deadline)
        .await
        .expect("fallback classifies end");
    let EndTaskRunItemOutcome::AlreadyApplied { ended_at, .. } = outcome else {
        let _rb = roll_back(tx, deadline).await;
        panic!("expected AlreadyApplied on resend, got {outcome:?}");
    };
    let rank_sql = format!(
        "SELECT ended_rank FROM perennial.{} \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3",
        leaves.steps
    );
    let rank_rows = query_unnamed_in(
        &mut tx,
        StatementLog::Off,
        "durable_inline_read_recorded_rank",
        &rank_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[
            &call.workflow_run_id,
            &call.step_seq,
            &call.retention_class_id,
        ],
        deadline,
    )
    .await
    .expect("read recorded rank");
    let rank: i32 = rank_rows[0].get("ended_rank");
    tx.commit(deadline).await.expect("commit fallback");
    (ended_at, rank, true)
}

async fn wait_for_committed_end_row(client: &Client, task_run_id: Uuid) {
    let started = Instant::now();
    loop {
        let exists: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM perennial.perennial_task_run_ends \
                 WHERE task_run_id = $1)",
                &[&task_run_id],
            )
            .await
            .expect("poll end row")
            .get(0);
        if exists {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "server did not commit end row while relay held reply"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Proof 3(a) with `ReplyRelay`: the relay holds the server's reply after
/// PostgreSQL commits the folded autocommit end statement; the client sees
/// `OutcomeUnknown` (never `NotSent`). Resending hits `ON CONFLICT DO
/// NOTHING`, falls back to `AlreadyApplied`, and every write is recorded
/// exactly once.
#[tokio::test]
async fn lost_reply_after_commit_through_reply_relay_resends_as_already_applied_once() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;

    let relay = ReplyRelay::start(fx.db.url()).await;
    let relayed_url = relay.url_through(fx.db.url());
    let relayed_pool = Arc::new(transaction_mode_core_pool_for_test_url(&relayed_url, 1));
    let warm_dl = relayed_pool.worker_parent_work_deadline();
    let warm_conn = checkout_batch(&relayed_pool, &LOCK_RUN_CHECKOUT, warm_dl)
        .await
        .expect("warm checkout");
    drop(warm_conn);

    relay.pass(Passing::UpToReadyForQuery(0));
    let short_dl = WorkDeadline::caller_work(Duration::from_millis(300));
    let send_fut = run_folded_end_on(&relayed_pool, &leaves, &call, short_dl);
    tokio::pin!(send_fut);

    tokio::select! {
        biased;
        ended = &mut send_fut => panic!("statement ended before commit was observed: {ended:?}"),
        () = wait_for_committed_end_row(fx.db.client(), call.task_run_id) => {}
    }
    let first_err = send_fut
        .await
        .expect_err("held reply must fail with OutcomeUnknown");
    assert!(
        matches!(first_err, StatementFailure::OutcomeUnknown { .. }),
        "lost reply after send must be OutcomeUnknown, never NotSent: {first_err:?}"
    );

    let (_ended_at, rank, used_fallback) =
        resend_folded_end_with_fallback(&fx.pool, &leaves, &call).await;
    assert!(used_fallback, "resend must classify via AlreadyApplied");
    assert_eq!(rank, 1);
    assert_eq!(
        read_end_row_counts(fx.db.client(), run, call.task_run_id, 1).await,
        EndRowCounts {
            task_run_ends: 1,
            step_values: 1,
            end_feed_events: 1,
            task_done_outbox: 1,
            step_state: 4,
            ended_rank: Some(1),
            open_steps: 0,
            next_ended_rank: 2,
        }
    );
    relayed_pool.close();
    drop(relay);
}

async fn assert_proxy_cut_and_resend(label: &str, rule: WireFaultRule, expect_fallback: bool) {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;

    let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
    let proxy_pool = warm_plaintext_proxy_pool(&proxy, fx.db.url()).await;
    proxy.arm(rule);

    let first = run_folded_end_on(
        &proxy_pool,
        &leaves,
        &call,
        proxy_pool.worker_parent_work_deadline(),
    )
    .await
    .expect_err("armed proxy cut must fail the first send");
    let (lost_replies, lost_before, _silenced) = proxy.fired();
    assert_eq!(lost_replies + lost_before, 1, "{label}: cut fires once");
    if expect_fallback {
        assert!(
            matches!(first, StatementFailure::OutcomeUnknown { .. }),
            "{label}: post-commit cut must be OutcomeUnknown, got {first:?}"
        );
    } else {
        assert_eq!(
            read_end_row_counts(fx.db.client(), run, call.task_run_id, 1)
                .await
                .task_run_ends,
            0,
            "{label}: pre-arrival cut must leave zero end rows"
        );
    }

    let (_ended_at, rank, used_fallback) =
        resend_folded_end_with_fallback(&proxy_pool, &leaves, &call).await;
    assert_eq!((used_fallback, rank), (expect_fallback, 1), "{label}");
    assert_eq!(
        read_end_row_counts(fx.db.client(), run, call.task_run_id, 1).await,
        EndRowCounts {
            task_run_ends: 1,
            step_values: 1,
            end_feed_events: 1,
            task_done_outbox: 1,
            step_state: 4,
            ended_rank: Some(1),
            open_steps: 0,
            next_ended_rank: 2,
        },
        "{label}"
    );
    proxy_pool.close();
}

/// Proof 3(b) with `TaskFaultProxy`: covers both cut after server commit
/// (`ResetOnNextReplyContaining(b"SELECT 1\0")`) and cut before the
/// statement arrived (`ResetBeforeNextMessage`). Both cuts fire cleanly,
/// report `OutcomeUnknown` on the sent run, and after resend leave every
/// write recorded exactly once.
#[tokio::test]
async fn cut_before_arrival_and_after_commit_through_proxy_record_every_write_once() {
    assert_proxy_cut_and_resend(
        "cut_before_arrival",
        WireFaultRule::ResetBeforeNextMessage,
        false,
    )
    .await;
    assert_proxy_cut_and_resend(
        "cut_after_commit",
        WireFaultRule::ResetOnNextReplyContaining(b"SELECT 1\0"),
        true,
    )
    .await;
}
