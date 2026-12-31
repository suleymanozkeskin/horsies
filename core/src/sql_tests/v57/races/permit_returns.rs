//! Two sessions that return a permit to one pool at once, while more entries
//! run than its cap allows. Each return holds its own stripe; the row of the
//! pool orders them, so the pool gives up each permit above its cap once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::cell::Cell;
use std::time::Instant;

use tokio_postgres::Client;

use super::harness::{count, BLOCKED_POLL_INTERVAL, BLOCKED_WAIT_LIMIT};
use super::support::{checkout_statement, pid_in};
use super::task_support::{sent, take_entry};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_store::broker::core_rows::{checkout_batch, query_in, StatementLog};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem,
};
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The capped queue of the send fixture, and a task of it.
const QUEUE: &str = "capped";
const TASK: &str = "capped_task";

/// Returns the permits that the transaction owes, and holds their stripes.
static RETURN_OWED_PERMITS: TypedStatement = TypedStatement::new(
    "test_return_owed_permits",
    "SELECT perennial.perennial_return_owed_permits()",
    &[],
);

/// Gives the pool of [`QUEUE`] a cap of 2 while 3 permits are in use, each on a
/// stripe of its own, as a registration that lowers the cap leaves it.
async fn cap_of_2_with_3_in_use(fx: &TaskSendFixture, observer: &Client) {
    let pool_id = fx.ids.queue_permit_pools[QUEUE];
    let _lowered = observer
        .execute(
            "UPDATE perennial.perennial_queue_permit_pools SET permit_limit = 2, stripe_count = 2 \
             WHERE pool_id = $1",
            &[&pool_id],
        )
        .await
        .expect("lower the cap");
    let _deleted = observer
        .execute(
            "DELETE FROM perennial.perennial_queue_permit_stripes WHERE pool_id = $1",
            &[&pool_id],
        )
        .await
        .expect("delete the stripes of the fixture");
    let stripes = observer
        .execute(
            "INSERT INTO perennial.perennial_queue_permit_stripes (pool_id, stripe, capacity, free) \
             SELECT $1, s::int2, 1, 0 FROM generate_series(1, 3) s",
            &[&pool_id],
        )
        .await
        .expect("insert three stripes in use");
    assert_eq!(stripes, 3);
}

/// The end of a new begun attempt that holds the permit of `stripe`.
async fn end_of_a_run_on(fx: &TaskSendFixture, observer: &Client, stripe: i16) -> EndTaskRunItem {
    let item = TaskSendItem::new(TASK, fx.period_14d_class, stripe.to_string().into_bytes());
    let (run, _limit) = sent(fx, &item).await;
    let fence = take_entry(fx, observer, run, 3).await;
    let held = observer
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET queue_stripe = $2 WHERE task_run_id = $1",
            &[&run, &stripe],
        )
        .await
        .expect("give the attempt its stripe");
    assert_eq!(held, 1);
    EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None)
}

/// Returns once a backend waits for a lock of the session `holder`, or once
/// `ended` says that the other path ended with no wait.
async fn until_blocked_or_ended(observer: &Client, holder: i32, ended: &Cell<bool>) {
    let started = Instant::now();
    loop {
        let waiting = count(
            observer,
            "SELECT count(*) FROM pg_stat_activity a \
             WHERE a.datname = current_database() AND $1 = ANY(pg_blocking_pids(a.pid))",
            &[&holder],
        )
        .await;
        if waiting > 0 || ended.get() {
            return;
        }
        assert!(
            started.elapsed() < BLOCKED_WAIT_LIMIT,
            "the second end neither waited nor ended within {BLOCKED_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(BLOCKED_POLL_INTERVAL).await;
    }
}

#[tokio::test]
async fn two_ends_at_once_in_a_pool_one_above_its_cap_give_up_one_permit() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    cap_of_2_with_3_in_use(&fx, &observer).await;
    let first = end_of_a_run_on(&fx, &observer, 1).await;
    let second = end_of_a_run_on(&fx, &observer, 2).await;
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let holder = pid_in(&mut tx, deadline).await;
    let _first_ended = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(&first),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the first end");
    // The return that the commit command makes, before the commit: the second
    // end meets the locks of it.
    let _returned = query_in(
        &mut tx,
        StatementLog::Off,
        &RETURN_OWED_PERMITS.bind().finish(),
        deadline,
    )
    .await
    .expect("the return of the first end");

    let ended = Cell::new(false);
    let (second_ended, ()) = tokio::join!(
        async {
            let answer = end_task_run_batch(
                &fx.core,
                StatementLog::Off,
                None,
                std::slice::from_ref(&second),
                EndBatchOptions::default(),
                None,
            )
            .await;
            ended.set(true);
            answer
        },
        async {
            until_blocked_or_ended(&observer, holder, &ended).await;
            tx.commit(deadline).await.expect("commit the first end");
        }
    );
    let _second_ended = second_ended.expect("the second end");

    let permits = observer
        .query_one(
            "SELECT sum(capacity)::int8, sum(free)::int8 \
             FROM perennial.perennial_queue_permit_stripes WHERE pool_id = $1",
            &[&fx.ids.queue_permit_pools[QUEUE]],
        )
        .await
        .expect("read the permits");
    let (capacity, free): (i64, i64) = (permits.get(0), permits.get(1));
    assert_eq!(
        (capacity, free),
        (2, 1),
        "one of the three runs goes on, the cap is 2"
    );
}
