//! A pool whose sessions keep the isolation level of the server, as behind PgBouncer in
//! transaction mode, and a run that begins to wait for a change while a writer waits for
//! the lock of its target.

use std::fmt::Debug;
use std::future::Future;
<<<<<<< HEAD
=======
use std::sync::Arc;
>>>>>>> program/durable-execution
use std::time::{Duration, Instant};

use tokio_postgres::Client;
use uuid::Uuid;

use super::test_deadline;
<<<<<<< HEAD
use crate::broker::pools::transaction_mode_core_pool_for_test_url;
use crate::db::{CheckoutClass, CorePool, TypedStatement};
=======
use crate::db::{
    parse_connection_url, CheckoutClass, ConnectPlan, ConnectPurpose, ConnectionAge,
    ConnectionEnvironment, CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve,
    StatementProtocol, TypedStatement, DEFAULT_SOCKET_SETTINGS,
};
>>>>>>> program/durable-execution

/// The levels at which a query after a lock wait does not get a new snapshot.
pub(crate) const LEVELS_WITH_ONE_SNAPSHOT: [&str; 2] = ["repeatable read", "serializable"];

/// The time that a test waits for the writer to reach the lock.
const LOCK_WAIT_LIMIT: Duration = Duration::from_secs(20);

/// Makes `level` the default of the database of `client` and opens a pool on it that sets
/// nothing on its sessions. One connection is open when it returns.
pub(crate) async fn pool_at_server_level(client: &Client, url: &str, level: &str) -> CorePool {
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
<<<<<<< HEAD
    let pool = transaction_mode_core_pool_for_test_url(url, 2);
=======
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &env).expect("url");
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let pool = CorePool::on_checkout_runtime(
        PoolPlan {
            role: PoolRole::WorkerProfile,
            sizing: PoolSizing::new(2, Reserve::NoReserve).expect("sizing"),
            checkout_wait: LOCK_WAIT_LIMIT,
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            protocol: StatementProtocol::UnnamedOnly,
        },
        Arc::new(connect),
    );
>>>>>>> program/durable-execution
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
pub(crate) async fn begin_to_wait(
    waiter: &Client,
    lock_sql: &str,
    target_id: Uuid,
    target_kind: i16,
    fact_kind: i16,
) {
    waiter
        .batch_execute(&format!(
            "BEGIN ISOLATION LEVEL READ COMMITTED; {lock_sql}; \
             INSERT INTO horsies.horsies_run_change_waiters \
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
pub(crate) async fn answer_after_a_lock_wait<T: Debug>(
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
async fn until_a_session_waits_for_a_lock(observer: &Client) {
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
        if waiting > 0 {
            return;
        }
        assert!(
            started.elapsed() < LOCK_WAIT_LIMIT,
            "no session waited for a lock within {LOCK_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The notices for the runs that wait for `target_id`.
pub(crate) async fn change_notices_of(client: &Client, target_id: Uuid) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM horsies.horsies_run_change_notices WHERE target_id = $1",
            &[&target_id],
        )
        .await
        .expect("read the notices")
        .get(0)
}
