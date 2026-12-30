//! Helpers of the tests of `broker::terminalization::batch_statement_tests`.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use crate::broker::core_rows::StatementLog;
use crate::broker::terminalization::{
    end_task_run_batch, end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem,
    EndTaskRunItemOutcome, HeldLocks,
};
use perennial_core_db::db::{CorePool, IsolationLevel};
use std::time::Duration;
use tokio_postgres::Client;
use uuid::Uuid;

pub(crate) const LOG: StatementLog = StatementLog::Off;

/// One advisory lock of the two-key form that a session of the database holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldLock {
    pub(crate) namespace: i32,
    pub(crate) key: i32,
    pub(crate) mode: String,
}

pub(crate) async fn held_locks(client: &Client) -> Vec<HeldLock> {
    client
        .query(
            "SELECT classid::bigint, objid::bigint, mode FROM pg_locks \
             WHERE locktype = 'advisory' AND objsubid = 2 AND granted \
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
             ORDER BY classid, objid",
            &[],
        )
        .await
        .expect("read the locks")
        .iter()
        .map(|row| HeldLock {
            namespace: key_of(row.get(0)),
            key: key_of(row.get(1)),
            mode: row.get(2),
        })
        .collect()
}

/// `pg_locks` shows a key of 32 bits without its sign.
pub(crate) fn key_of(shown: i64) -> i32 {
    let bits = u32::try_from(shown).expect("a key of 32 bits");
    i32::from_ne_bytes(bits.to_ne_bytes())
}

/// The locks that a session holds between the end of `item` and its commit.
pub(crate) async fn locks_of_the_end(
    pool: &CorePool,
    client: &Client,
    item: EndTaskRunItem,
) -> Vec<HeldLock> {
    let before = held_locks(client).await;
    let deadline = pool.worker_parent_work_deadline();
    let options = EndBatchOptions::default();
    let mut connection = pool
        .checkout_before(options.checkout_class, deadline)
        .await
        .expect("checkout");
    let mut tx = connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let ended = end_task_run_batch_in_tx(&mut tx, LOG, None, &[item], options, deadline)
        .await
        .expect("the end");
    let held = held_locks(client).await;
    tx.commit(deadline).await.expect("commit");
    assert!(matches!(
        ended.results[0].1,
        EndTaskRunItemOutcome::Applied { .. }
    ));
    held.into_iter()
        .filter(|lock| !before.contains(lock))
        .collect()
}

/// The count of the second end: the first one prepares the statement.
pub(crate) async fn round_trips(pool: &CorePool, items: [EndTaskRunItem; 2]) -> u64 {
    let mut count = 0;
    for item in items {
        let before = pool.statements_sent();
        let ended = end_task_run_batch(pool, LOG, None, &[item], EndBatchOptions::default(), None)
            .await
            .expect("the end");
        count = pool.statements_sent() - before;
        assert!(matches!(
            ended.results[0].1,
            EndTaskRunItemOutcome::Applied { .. }
        ));
    }
    count
}

/// The options of the end batcher of a worker.
pub(crate) fn of_a_worker(wait: Duration) -> EndBatchOptions {
    EndBatchOptions {
        held_locks: HeldLocks::AnswerAfter(wait),
        ..EndBatchOptions::default()
    }
}

/// A session that holds `lock` until it is dropped or rolled back.
pub(crate) async fn hold(url: &str, lock: &str, run: Uuid) -> Client {
    let holder = crate::test_support::connect(url).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    holder
        .execute(lock, &[&run])
        .await
        .expect("the holder has the lock");
    holder
}
