//! What the one statement of an end does beside the write: its locks, its
//! round trips, a missing leaf, and the wait of a repeated end.

use crate::test_support::terminalization_batch_statement::{
    held_locks, hold, locks_of_the_end, of_a_worker, round_trips, HeldLock, LOG,
};
use std::time::Duration;

use super::tests::{
    begin_sent, drop_end_leaves_of_class, seed_error_codes, send_and_begin, send_and_begin_in_class,
};
use super::{
    end_task_run_batch, end_task_run_batch_on, AttemptFence, EndBatchOptions, EndTaskRunItem,
    EndTaskRunItemOutcome, EndTaskRunRetry,
};
use crate::broker::core_rows::query_on;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::round_trip_ceilings::{END_BATCH_AT_ANOTHER_LEVEL, END_BATCH_ONE_ITEM};
use crate::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use crate::test_support::task_send_fixture::TaskSendFixture;

use perennial_core_db::db::{ParameterType, TypedStatement};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::defaults::LOCK_NS_LIMIT_KEY;

static SET_LEVEL_OF_THE_SESSION: TypedStatement = TypedStatement::new(
    "test_set_level_of_the_session",
    "SELECT set_config('default_transaction_isolation', $1, false)",
    &[ParameterType::Text],
);

async fn begun_with_a_limit(fx: &TaskSendFixture) -> AttemptFence {
    let mut item = TaskSendItem::new("wait_whole_task", fx.period_14d_class, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send");
    let sent = send_task(
        &fx.core,
        LOG,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("sent");
    let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
        panic!("a new task run")
    };
    begin_sent(fx, task_run_id).await
}

fn retried(fence: AttemptFence, retention_class_id: i16) -> EndTaskRunItem {
    EndTaskRunItem::worker_failed(
        fence,
        retention_class_id,
        SeatEndCode::BodyEnded,
        None,
        "CUSTOM_TRANSIENT",
        None,
        None,
        Some(EndTaskRunRetry {
            delay: std::time::Duration::ZERO,
            retry_route_id: None,
            next_suspect_count: None,
        }),
    )
}

#[tokio::test]
async fn the_end_of_a_plain_task_takes_no_advisory_lock() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let fence = send_and_begin(&fx, "plain", 1, None, None).await;
    let item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None);
    assert_eq!(locks_of_the_end(&fx.core, &client, item).await, []);
}

#[tokio::test]
async fn the_end_of_a_limited_task_holds_the_lock_of_its_limit_key() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let fence = begun_with_a_limit(&fx).await;
    let key: i32 = client
        .query_one(
            "SELECT perennial.perennial_run_limit_lock_key(run_limit_id, limit_key_digest) \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&fence.task_run_id],
        )
        .await
        .expect("the key of the entry")
        .get(0);
    let item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None);
    let expected = HeldLock {
        namespace: LOCK_NS_LIMIT_KEY,
        key,
        mode: "ExclusiveLock".to_owned(),
    };
    assert_eq!(locks_of_the_end(&fx.core, &client, item).await, [expected]);
}

#[tokio::test]
async fn a_limited_end_and_a_retry_take_the_round_trips_of_a_plain_end() {
    let fx = TaskSendFixture::new().await;
    seed_error_codes(&fx).await;
    let class = fx.period_14d_class;
    let limited = [begun_with_a_limit(&fx).await, begun_with_a_limit(&fx).await]
        .map(|fence| EndTaskRunItem::worker_completed(fence, class, None));
    assert_eq!(round_trips(&fx.core, limited).await, END_BATCH_ONE_ITEM);
    let retries = [
        send_and_begin(&fx, "first", 3, None, None).await,
        send_and_begin(&fx, "second", 3, None, None).await,
    ]
    .map(|fence| retried(fence, class));
    assert_eq!(round_trips(&fx.core, retries).await, END_BATCH_ONE_ITEM);
}

/// The same for a limit key that another transaction holds.
#[tokio::test]
async fn an_end_does_not_wait_for_the_held_limit_key_of_another_end() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let limited = begun_with_a_limit(&fx).await;
    let free = send_and_begin(&fx, "free", 1, None, None).await;
    let lock = "SELECT pg_advisory_xact_lock( \
         1213354828, perennial.perennial_run_limit_lock_key(run_limit_id, limit_key_digest)) \
         FROM perennial.perennial_attempt_queue WHERE task_run_id = $1";
    let holder = hold(fx.pool.url(), lock, limited.task_run_id).await;
    let batch = [limited, free].map(|fence| EndTaskRunItem::worker_completed(fence, class, None));

    let options = of_a_worker(Duration::from_millis(200));
    let ended = end_task_run_batch(&fx.core, LOG, None, &batch, options, None)
        .await
        .expect("the batch");

    assert_eq!(ended.held, [limited.task_run_id]);
    assert_eq!(ended.results.len(), 1, "{ended:?}");
    assert!(matches!(
        ended.results[0].1,
        EndTaskRunItemOutcome::Applied { .. }
    ));
    drop(holder);
}

/// The end row has its leaf here; only the row of the superseded attempt has none.
#[tokio::test]
async fn a_retry_whose_superseded_leaf_is_missing_answers_the_leaf_and_moves_no_attempt() {
    let fx = TaskSendFixture::new().await;
    seed_error_codes(&fx).await;
    let class = fx.period_30d_class;
    let fence = send_and_begin_in_class(&fx, class, "retry", 3, None, None).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let leaf: String = client
        .query_one(
            "SELECT perennial.perennial_task_fact_leaf_name(\
                 'perennial_task_run_superseded_attempts', $1, $2)",
            &[&class, &fence.task_run_id],
        )
        .await
        .expect("the name of the leaf")
        .get(0);
    client
        .batch_execute(&format!("DROP TABLE perennial.{leaf}"))
        .await
        .expect("drop the leaf");
    let ended = end_task_run_batch(
        &fx.core,
        LOG,
        None,
        &[retried(fence, class)],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the batch answers");
    assert_eq!(
        ended.results[0].1,
        EndTaskRunItemOutcome::LeafNotMade {
            leaf_name: leaf.clone()
        }
    );
    assert!(!ended.emitted_notices);
    let (state, attempt): (i16, i16) = client
        .query_one(
            "SELECT state, attempt FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&fence.task_run_id],
        )
        .await
        .map(|row| (row.get(0), row.get(1)))
        .expect("the entry");
    assert_eq!((state, attempt), (3, 1), "still begun, no attempt moved");

    // Advance clock past the window: the same dropped leaf is now uncovered -> LeafGone.
    let _now = fx.advance_clock(Duration::from_secs(3 * 86_400)).await;
    let gone = end_task_run_batch(
        &fx.core,
        LOG,
        None,
        &[retried(fence, class)],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the batch answers");
    assert_eq!(
        gone.results[0].1,
        EndTaskRunItemOutcome::LeafGone { leaf_name: leaf }
    );
    assert!(!gone.emitted_notices);

    // Single-item wrapper `perennial_end_task_run` raises `23514` (`check_violation`)
    // for a missing leaf regardless of whether the batch answered LEAF_NOT_MADE or LEAF_GONE.
    let err = client
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, \
                 p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, \
                 p_outcome => 2::smallint, \
                 p_worker_id => $3, \
                 p_claim_generation => $4, \
                 p_attempt => 1::smallint, \
                 p_ended_how => 2::smallint, \
                 p_error_code => 'USER_ERR', \
                 p_retry => true, \
                 p_retry_delay => interval '1 second')",
            &[
                &fence.task_run_id,
                &class,
                &fence.worker_id,
                &fence.claim_generation,
            ],
        )
        .await
        .expect_err("wrapper raises on LEAF_GONE");
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::CHECK_VIOLATION),
        "{err:?}"
    );
}

/// The wait is a function call in the statement: the test puts a function in
/// its place that counts its calls.
#[tokio::test]
async fn only_a_repeated_end_waits_for_the_standbys() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "CREATE TABLE public.standby_waits (at timestamptz DEFAULT now()); \
             CREATE OR REPLACE FUNCTION perennial.perennial_commit_waits_for_replication() \
             RETURNS void LANGUAGE sql VOLATILE \
             AS $$ INSERT INTO public.standby_waits DEFAULT VALUES $$",
        )
        .await
        .expect("count the waits");
    let fence = send_and_begin(&fx, "twice", 1, None, None).await;
    let item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None);
    for (repeated, waits) in [(false, 0_i64), (true, 1)] {
        let ended = end_task_run_batch(
            &fx.core,
            LOG,
            None,
            std::slice::from_ref(&item),
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("the end");
        assert_eq!(ended.waited_for_replication, repeated);
        let counted: i64 = client
            .query_one("SELECT count(*) FROM public.standby_waits", &[])
            .await
            .expect("the waits")
            .get(0);
        assert_eq!(counted, waits);
    }
}

/// The first statement of an end on a session at another isolation level: it
/// answers that it needs a transaction, and it has done nothing at all.
#[tokio::test]
async fn an_end_at_another_level_writes_nothing_takes_no_lock_and_asks_for_a_transaction() {
    let fx = TaskSendFixture::new().await;
    let fence = begun_with_a_limit(&fx).await;
    for level in ["REPEATABLE READ", "SERIALIZABLE"] {
        let client = crate::test_support::connect(fx.pool.url()).await;
        client
            .batch_execute(&format!("BEGIN ISOLATION LEVEL {level}"))
            .await
            .expect("begin");
        let status: String = client
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_task_run_batch( \
                     p_task_run_ids => ARRAY[$1::uuid], \
                     p_retention_class_ids => ARRAY[$2::smallint], \
                     p_ended_bys => ARRAY[1::smallint], \
                     p_outcomes => ARRAY[1::smallint], \
                     p_worker_ids => ARRAY[$3::integer], \
                     p_claim_generations => ARRAY[$4::bigint], \
                     p_attempts => ARRAY[1::smallint])",
                &[
                    &fence.task_run_id,
                    &fx.period_14d_class,
                    &fence.worker_id,
                    &fence.claim_generation,
                ],
            )
            .await
            .expect("the function answers")
            .get(0);
        assert_eq!(status, "NEEDS_TRANSACTION", "{level}");
        let wrote_nothing: bool = client
            .query_one("SELECT pg_current_xact_id_if_assigned() IS NULL", &[])
            .await
            .expect("the transaction id")
            .get(0);
        assert!(wrote_nothing, "{level}: a write assigns a transaction id");
        assert_eq!(held_locks(&client).await, [], "{level}");
        client.batch_execute("COMMIT").await.expect("commit");
    }
}

/// The setting of the session does not hold behind a pooler in transaction
/// mode; the test sets it to another level on one connection.
#[tokio::test]
async fn an_end_on_a_session_at_another_level_is_written_by_a_transaction() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let options = EndBatchOptions::default();
    for (level, expected) in [
        ("read committed", END_BATCH_ONE_ITEM),
        ("repeatable read", END_BATCH_AT_ANOTHER_LEVEL),
    ] {
        let fence = send_and_begin(&fx, level, 1, None, None).await;
        let deadline = fx.core.worker_parent_work_deadline();
        let mut connection = fx
            .core
            .checkout_before(options.checkout_class, deadline)
            .await
            .expect("checkout");
        let set = SET_LEVEL_OF_THE_SESSION.bind().value(&level).finish();
        let _set = query_on(&mut connection, LOG, &set, deadline)
            .await
            .expect("set the level");
        let item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None);
        let before = fx.core.statements_sent();
        let ended = end_task_run_batch_on(
            &fx.core,
            &mut connection,
            LOG,
            None,
            &[item],
            options,
            deadline,
        )
        .await
        .expect("the end");
        assert_eq!(fx.core.statements_sent() - before, expected, "{level}");
        assert!(matches!(
            ended.results[0].1,
            EndTaskRunItemOutcome::Applied { .. }
        ));
        connection.discard();
        let ends: i64 = client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
                &[&fence.task_run_id],
            )
            .await
            .expect("the end row")
            .get(0);
        assert_eq!(ends, 1, "{level}");
    }
}

/// The SQL functions that end one run do not all read the answer, so the form
/// for one item raises when it wrote no end.
#[tokio::test]
async fn the_end_of_one_item_raises_for_a_missing_leaf_and_at_another_level() {
    let fx = TaskSendFixture::new().await;
    seed_error_codes(&fx).await;
    let class = fx.period_30d_class;
    let fence = send_and_begin_in_class(&fx, class, "one", 1, None, None).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let end = "SELECT write_status FROM perennial.perennial_end_task_run( \
                   p_task_run_id => $1, p_retention_class_id => $2, \
                   p_ended_by => 1::smallint, p_outcome => 1::smallint, \
                   p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint)";
    let values: [&(dyn tokio_postgres::types::ToSql + Sync); 4] = [
        &fence.task_run_id,
        &class,
        &fence.worker_id,
        &fence.claim_generation,
    ];
    client
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await
        .expect("begin");
    let refused = client.query_one(end, &values).await.expect_err("the level");
    assert_eq!(
        refused.code().map(tokio_postgres::error::SqlState::code),
        Some("25000")
    );
    client.batch_execute("ROLLBACK").await.expect("roll back");
    drop_end_leaves_of_class(&fx, class).await;
    let refused = client.query_one(end, &values).await.expect_err("the leaf");
    assert_eq!(
        refused.code().map(tokio_postgres::error::SqlState::code),
        Some("23514")
    );
    let state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&fence.task_run_id],
        )
        .await
        .expect("the entry")
        .get(0);
    assert_eq!(state, 3, "still begun");
}
