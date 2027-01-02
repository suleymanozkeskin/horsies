//! The two-session harness of the race tests.
//!
//! - A [`Holder`] is one session of the test that takes a lock and keeps it
//!   while a production path runs in another session.
//! - [`wait_until_blocked_by`] polls `pg_stat_activity` until a backend of the
//!   test database waits for a lock of one holder, of one lock kind: the
//!   interleaving is seen, not assumed from a sleep.
//! - [`finishes_without_waiting`] bounds a path that must not wait for a held
//!   lock.
//!
//! Every wait is bounded by a named constant; a bound that passes fails the
//! test loud with what it waited for.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::time::{Duration, Instant};

use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Row};
use uuid::Uuid;

use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;

/// The longest time a test waits to see a backend blocked by a holder.
pub(super) const BLOCKED_WAIT_LIMIT: Duration = Duration::from_secs(20);

/// The pause between two reads of `pg_stat_activity`.
pub(super) const BLOCKED_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// The longest time a path that must not wait for a held lock may take.
pub(super) const NO_WAIT_LIMIT: Duration = Duration::from_secs(10);

/// The lock that a blocked backend waits for, as `pg_stat_activity` names
/// its wait event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LockWait {
    /// An advisory lock (`pg_advisory_xact_lock` and its session form).
    Advisory,
    /// A row lock: the holder's transaction id, or the tuple lock queue.
    Row,
    /// A table lock (`LOCK TABLE`, DDL).
    Relation,
    /// Any of the locks above: the race is about the wait, not its lock.
    AnyLock,
}

impl LockWait {
    /// The `wait_event` texts of this lock kind. Pure.
    const fn wait_events(self) -> &'static [&'static str] {
        match self {
            Self::Advisory => &["advisory"],
            Self::Row => &["transactionid", "tuple"],
            Self::Relation => &["relation"],
            Self::AnyLock => &["advisory", "transactionid", "tuple", "relation"],
        }
    }
}

/// One session of a race test that holds locks for the length of a step.
pub(super) struct Holder {
    client: Client,
    pid: i32,
}

impl Holder {
    /// Connects a new session to `url` and reads its backend pid.
    pub(super) async fn connect(url: &str) -> Self {
        let client = perennial_core_store::test_support::connect(url).await;
        let pid: i32 = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("read the backend pid of a holder session")
            .get(0);
        Self { client, pid }
    }

    pub(super) const fn pid(&self) -> i32 {
        self.pid
    }

    pub(super) const fn client(&self) -> &Client {
        &self.client
    }

    pub(super) async fn begin(&self) {
        self.batch("BEGIN").await;
    }

    pub(super) async fn commit(&self) {
        self.batch("COMMIT").await;
    }

    pub(super) async fn rollback(&self) {
        self.batch("ROLLBACK").await;
    }

    /// Runs `sql` with no parameters; panics with the statement on failure.
    pub(super) async fn batch(&self, sql: &str) {
        self.client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|error| panic!("holder {}: {sql}: {error:?}", self.pid));
    }

    /// Runs one statement; returns the rows it changed.
    pub(super) async fn execute(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> u64 {
        self.client
            .execute(sql, params)
            .await
            .unwrap_or_else(|error| panic!("holder {}: {sql}: {error}", self.pid))
    }

    /// Runs one query; returns its rows.
    pub(super) async fn query(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Vec<Row> {
        self.client
            .query(sql, params)
            .await
            .unwrap_or_else(|error| panic!("holder {}: {sql}: {error}", self.pid))
    }

    /// Takes lock X of a workflow run in the open transaction, as a frontier
    /// takes it (transaction scope).
    pub(super) async fn lock_run_exclusive(&self, run: Uuid) {
        let _rows = self
            .query(
                "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
                &[&LOCK_NS_WORKFLOW_RUN, &run],
            )
            .await;
    }

    /// Takes lock S of a workflow run in the open transaction, as an end
    /// batch takes it for a step's end.
    pub(super) async fn lock_run_shared(&self, run: Uuid) {
        let _rows = self
            .query(
                "SELECT pg_advisory_xact_lock_shared($1, perennial.perennial_workflow_run_lock_key($2))",
                &[&LOCK_NS_WORKFLOW_RUN, &run],
            )
            .await;
    }

    /// Takes lock X of a workflow run at session scope: it outlives a
    /// transaction until [`Self::unlock_run_session`].
    pub(super) async fn lock_run_session(&self, run: Uuid) {
        let _rows = self
            .query(
                "SELECT pg_advisory_lock($1, perennial.perennial_workflow_run_lock_key($2))",
                &[&LOCK_NS_WORKFLOW_RUN, &run],
            )
            .await;
    }

    /// Releases a lock that [`Self::lock_run_session`] took; panics when the
    /// session did not hold it.
    pub(super) async fn unlock_run_session(&self, run: Uuid) {
        let released: bool = self
            .query(
                "SELECT pg_advisory_unlock($1, perennial.perennial_workflow_run_lock_key($2))",
                &[&LOCK_NS_WORKFLOW_RUN, &run],
            )
            .await
            .first()
            .map(|row| row.get(0))
            .unwrap_or_else(|| panic!("holder {}: no row from pg_advisory_unlock", self.pid));
        assert!(released, "holder {} did not hold lock X of {run}", self.pid);
    }
}

/// The lock key of a workflow run's lock X and S. Pure server function.
pub(super) async fn run_lock_key(client: &Client, run: Uuid) -> i32 {
    client
        .query_one(
            "SELECT perennial.perennial_workflow_run_lock_key($1)",
            &[&run],
        )
        .await
        .expect("read the lock key of a run")
        .get(0)
}

/// Waits until a backend of the database waits for a lock of `wait` that
/// the session `holder_pid` holds; returns that backend's pid. Panics when
/// none is seen within [`BLOCKED_WAIT_LIMIT`].
pub(super) async fn wait_until_blocked_by(
    observer: &Client,
    holder_pid: i32,
    wait: LockWait,
) -> i32 {
    let blocked = wait_until_blocked_count(observer, holder_pid, wait, 1).await;
    blocked
        .first()
        .copied()
        .unwrap_or_else(|| panic!("no blocked backend of session {holder_pid} was returned"))
}

/// Waits until at least `count` backends of the database wait for a lock of
/// `wait` that the session `holder_pid` holds; returns their pids. Panics
/// when fewer are seen within [`BLOCKED_WAIT_LIMIT`].
pub(super) async fn wait_until_blocked_count(
    observer: &Client,
    holder_pid: i32,
    wait: LockWait,
    count: usize,
) -> Vec<i32> {
    let events: Vec<&str> = wait.wait_events().to_vec();
    let started = Instant::now();
    loop {
        let rows = observer
            .query(
                "SELECT a.pid FROM pg_stat_activity a \
                 WHERE a.datname = current_database() AND a.wait_event_type = 'Lock' \
                   AND a.wait_event = ANY($2::text[]) \
                   AND $1 = ANY(pg_blocking_pids(a.pid))",
                &[&holder_pid, &events],
            )
            .await
            .expect("read the blocked backends");
        if rows.len() >= count {
            return rows.iter().map(|row| row.get(0)).collect();
        }
        assert!(
            started.elapsed() < BLOCKED_WAIT_LIMIT,
            "{} of {count} backends waited for a {wait:?} lock of session {holder_pid} \
             within {BLOCKED_WAIT_LIMIT:?}",
            rows.len()
        );
        tokio::time::sleep(BLOCKED_POLL_INTERVAL).await;
    }
}

/// Waits until at least `count` backends of the test database wait for a
/// lock of `wait`, whoever holds it: a queue of row lock waiters is blocked
/// by the holder at its head and by each waiter before it. Panics when fewer
/// are seen within [`BLOCKED_WAIT_LIMIT`].
pub(super) async fn wait_until_lock_waiters(observer: &Client, wait: LockWait, count: usize) {
    let events: Vec<&str> = wait.wait_events().to_vec();
    let started = Instant::now();
    loop {
        let waiting: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity a \
                 WHERE a.datname = current_database() AND a.wait_event_type = 'Lock' \
                   AND a.wait_event = ANY($1::text[])",
                &[&events],
            )
            .await
            .expect("read the lock waiters")
            .get(0);
        if usize::try_from(waiting).is_ok_and(|waiting| waiting >= count) {
            return;
        }
        assert!(
            started.elapsed() < BLOCKED_WAIT_LIMIT,
            "{waiting} of {count} backends waited for a {wait:?} lock within {BLOCKED_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(BLOCKED_POLL_INTERVAL).await;
    }
}

/// Runs `path`, which must not wait for any lock that a holder keeps;
/// panics with `label` when it takes longer than [`NO_WAIT_LIMIT`].
pub(super) async fn finishes_without_waiting<T>(label: &str, path: impl Future<Output = T>) -> T {
    tokio::time::timeout(NO_WAIT_LIMIT, path)
        .await
        .unwrap_or_else(|_elapsed| panic!("{label} waited {NO_WAIT_LIMIT:?} for a held lock"))
}

/// Reads one `bigint` count.
pub(super) async fn count(client: &Client, sql: &str, params: &[&(dyn ToSql + Sync)]) -> i64 {
    client
        .query_one(sql, params)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .get(0)
}

/// The in-flight tables of the lock order: a transaction takes every
/// advisory lock that it needs before its first write to one of them.
const IN_FLIGHT_TABLES: &str = "^perennial_(attempt_queue|wake_up_queue|workflow_run_inbox|\
workflow_run_open_waits|workflow_run_ready_steps|route_priorities|idempotency_keys|\
run_limit_keys|run_limit_places|run_limit_waiters)";

/// The in-flight tables (and their leaves) that the backend `pid` holds a
/// write lock on: the tables its open transaction wrote so far.
pub(super) async fn in_flight_tables_written(observer: &Client, pid: i32) -> Vec<String> {
    observer
        .query(
            "SELECT DISTINCT c.relname::text FROM pg_locks l \
             JOIN pg_class c ON c.oid = l.relation \
             WHERE l.pid = $1 AND l.locktype = 'relation' AND l.mode = 'RowExclusiveLock' \
               AND c.relname ~ $2 \
             ORDER BY 1",
            &[&pid, &IN_FLIGHT_TABLES],
        )
        .await
        .expect("read the write locks of a backend")
        .iter()
        .map(|row| row.get(0))
        .collect()
}
