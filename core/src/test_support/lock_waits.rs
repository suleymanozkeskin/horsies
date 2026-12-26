//! The wait of a test until another session waits for a lock.

use std::time::{Duration, Instant};

use tokio_postgres::Client;

/// How long a test waits for the lock wait of another session.
const SEEN_WITHIN: Duration = Duration::from_secs(10);

/// Waits until a session waits for a lock of the relation `leaf` of the database
/// of `client`. The databases of the tests are copies of one, so a leaf has the same oid in
/// each of them, and `pg_locks` shows them all.
pub(crate) async fn wait_for_a_lock_wait_on(client: &Client, leaf: &str) {
    let started = Instant::now();
    loop {
        let waits: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation \
                 WHERE c.relname = $1 AND NOT l.granted \
                   AND l.database = \
                       (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())",
                &[&leaf],
            )
            .await
            .expect("read the locks")
            .get(0);
        if waits > 0 {
            return;
        }
        assert!(
            started.elapsed() < SEEN_WITHIN,
            "no session waited for a lock of {leaf}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
