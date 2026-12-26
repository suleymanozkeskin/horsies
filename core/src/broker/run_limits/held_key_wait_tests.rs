//! Tests of the wait of the grow pass for the limit key locks that are held: it waits for each of
//! them, holds none of them, and asks for no lock that outlives its transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use tokio_postgres::Client;

use super::{LOCK_NS_LIMIT_KEY, WAIT_FOR_HELD_KEY_LOCKS};
use crate::test_support::TestDatabase;

/// Two keys of the lock namespace. The second one is negative: `pg_locks` shows it as an unsigned
/// number, and the wait turns it back.
const KEYS: [i32; 2] = [7, -7];

/// The longest time to see the wait blocked by a holder.
const BLOCKED_WITHIN: Duration = Duration::from_secs(20);

/// A session with an open transaction, and its server process.
struct Session {
    client: Client,
    pid: i32,
}

impl Session {
    async fn begin(database: &TestDatabase) -> Session {
        let client = database.connect().await;
        client.batch_execute("BEGIN").await.expect("begin");
        let pid = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("read the pid")
            .get(0);
        Session { client, pid }
    }

    async fn commit(&self) {
        self.client.batch_execute("COMMIT").await.expect("commit");
    }
}

/// A session that holds the lock of `key`, as an open arrival does.
async fn arrival_with(database: &TestDatabase, key: i32) -> Session {
    let arrival = Session::begin(database).await;
    let _locked = arrival
        .client
        .query_one(
            "SELECT pg_advisory_xact_lock($1, $2)",
            &[&LOCK_NS_LIMIT_KEY, &key],
        )
        .await
        .expect("take the key lock");
    arrival
}

/// The advisory locks that the server process `pid` holds.
async fn locks_held_by(observer: &Client, pid: i32) -> i64 {
    observer
        .query_one(
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted AND pid = $1",
            &[&pid],
        )
        .await
        .expect("read the locks")
        .get(0)
}

/// Waits until `waiter` waits for a lock of one of `holders`; gives the index of that holder.
async fn blocked_by_one_of(observer: &Client, waiter: i32, holders: &[Session]) -> usize {
    let started = Instant::now();
    loop {
        let blockers: Vec<i32> = observer
            .query_one("SELECT pg_blocking_pids($1)", &[&waiter])
            .await
            .expect("read the blockers")
            .get(0);
        if let Some(found) = holders
            .iter()
            .position(|holder| blockers.contains(&holder.pid))
        {
            return found;
        }
        assert!(
            started.elapsed() < BLOCKED_WITHIN,
            "the wait is blocked by none of the holders; its blockers: {blockers:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The wait takes the lock of each holder after the other. It holds none while it waits for the
/// next one, and none at its end, with its transaction still open.
#[tokio::test]
async fn the_wait_for_held_keys_waits_for_each_and_holds_none() {
    let database = TestDatabase::create_empty().await;
    let observer = database.connect().await;
    let waiter = Session::begin(&database).await;
    let mut holders = Vec::with_capacity(KEYS.len());
    for key in KEYS {
        holders.push(arrival_with(&database, key).await);
    }

    let wait = waiter.client.batch_execute(WAIT_FOR_HELD_KEY_LOCKS.sql());
    let release = async {
        while !holders.is_empty() {
            let blocker = blocked_by_one_of(&observer, waiter.pid, &holders).await;
            assert_eq!(
                locks_held_by(&observer, waiter.pid).await,
                0,
                "{} holders are left",
                holders.len()
            );
            holders.swap_remove(blocker).commit().await;
        }
    };
    let (waited, ()) = tokio::join!(wait, release);
    waited.expect("the wait ends when each holder has ended");

    assert_eq!(
        locks_held_by(&observer, waiter.pid).await,
        0,
        "the wait gave each lock back inside its transaction"
    );
    waiter.commit().await;
    drop((waiter, observer));
    database.drop().await;
}

/// A wait for a session lock that ends with a timeout or a cancel at the moment of the grant keeps
/// the lock after the rollback. The test cannot set that moment, so it reads the text.
#[test]
fn the_wait_for_held_keys_asks_for_locks_of_its_transaction_only() {
    let sql = WAIT_FOR_HELD_KEY_LOCKS.sql();
    let ask = format!("pg_catalog.pg_advisory_xact_lock({LOCK_NS_LIMIT_KEY}, v_lock_key)");
    assert_eq!(sql.matches("advisory_").count(), 1, "{sql}");
    assert!(sql.contains(&ask), "{sql}");
    assert!(
        sql.contains(&format!("l.classid::bigint = {LOCK_NS_LIMIT_KEY} ")),
        "{sql}"
    );
}
