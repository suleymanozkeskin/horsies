//! A pool whose sessions keep the isolation level of the server, as behind PgBouncer in
//! transaction mode, and a run that begins to wait for a change while a writer waits for
//! the lock of its target.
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

use std::fmt::Debug;
use std::future::Future;
use std::time::{Duration, Instant};

use tokio_postgres::Client;
use uuid::Uuid;

use crate::broker::pools::transaction_mode_core_pool_for_test_url;
use perennial_core_db::db::{CheckoutClass, CorePool, TypedStatement};
use perennial_core_db::db_test_support::errors::test_deadline;

/// The levels at which a query after a lock wait does not get a new snapshot.
pub const LEVELS_WITH_ONE_SNAPSHOT: [&str; 2] = ["repeatable read", "serializable"];

/// The time that a test waits for the writer to reach the lock.
const LOCK_WAIT_LIMIT: Duration = Duration::from_secs(20);

/// Makes `level` the default of the database of `client` and opens a pool on it that sets
/// nothing on its sessions. One connection is open when it returns.
pub async fn pool_at_server_level(client: &Client, url: &str, level: &str) -> CorePool {
    let database: String = client
        .query_one("SELECT current_database()", &[])
        .await
        .expect("the name of the test database")
        .get(0);
    client
        .batch_execute(&format!(
            "ALTER DATABASE \"{database}\" SET default_transaction_isolation = '{level}'"
        ))
        .await
        .expect("set the default level of the test database");
    let pool = transaction_mode_core_pool_for_test_url(url, 2);
    let level_of_a_session = TypedStatement::new(
        "test_level_of_a_session",
        "SELECT current_setting('transaction_isolation')",
        &[],
    );
    let rows = pool
        .query(
            CheckoutClass::Batch,
            &level_of_a_session.bind().finish(),
            test_deadline(),
        )
        .await
        .expect("the level of a session");
    assert_eq!(rows[0].get::<_, String>(0), level);
    pool
}

/// A run that begins to wait for `fact_kind` of the target `target_id`, in an open
/// transaction that runs `lock_sql` on the target first.
pub async fn begin_to_wait(
    waiter: &Client,
    lock_sql: &str,
    target_id: Uuid,
    target_kind: i16,
    fact_kind: i16,
) {
    waiter
        .batch_execute(&format!(
            "BEGIN ISOLATION LEVEL READ COMMITTED; {lock_sql}; \
             INSERT INTO perennial.perennial_run_change_waiters \
                 (target_id, waiter_run_id, waiter_step_seq, value_name_id, \
                  seen_state_change_seq, waiter_retention_class_id, target_kind, fact_kind) \
             VALUES ('{target_id}', gen_random_uuid(), 1, 0, \
                     CASE {fact_kind} WHEN 2 THEN 1 END, 1, {target_kind}, {fact_kind})"
        ))
        .await
        .expect("begin to wait");
}

/// The answer of `writer`, which waits for the lock that the transaction of `waiter`
/// holds: that transaction commits once a session waits for a lock.
///
/// Panics with the answer of a writer that ends before it waited.
pub async fn answer_after_a_lock_wait<T: Debug>(
    observer: &Client,
    waiter: &Client,
    writer: impl Future<Output = T>,
) -> T {
    let mut writer = std::pin::pin!(writer);
    tokio::select! {
        ended = &mut writer => panic!("the writer ended before it waited for a lock: {ended:?}"),
        () = until_a_session_waits_for_a_lock(observer) => {}
    }
    waiter.batch_execute("COMMIT").await.expect("commit");
    writer.await
}

/// Returns once a session of the test database waits for a lock.
pub async fn until_a_session_waits_for_a_lock(observer: &Client) {
    until_sessions_wait(observer, 1).await;
}

/// Waits until `count` sessions of the database of `observer` wait for a lock.
pub async fn until_sessions_wait(observer: &Client, count: i64) {
    let started = Instant::now();
    loop {
        let waiting: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("read the waiting sessions")
            .get(0);
        if waiting >= count {
            return;
        }
        assert!(
            started.elapsed() < LOCK_WAIT_LIMIT,
            "{waiting} of {count} sessions waited for a lock within {LOCK_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The notices for the runs that wait for `target_id`.
pub async fn change_notices_of(client: &Client, target_id: Uuid) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_run_change_notices WHERE target_id = $1",
            &[&target_id],
        )
        .await
        .expect("read the notices")
        .get(0)
}
