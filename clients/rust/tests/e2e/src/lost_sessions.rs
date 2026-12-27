//! A database session of a live worker that the server ends inside one statement.
//!
//! [`HeldWrites`] holds the writes of one table, so the statement of the worker that writes it waits. The session of
//! that statement is found by its text and ended at the server. The loss lands inside that statement: PostgreSQL rolls
//! its transaction back, and the worker sees a lost connection.

use tokio_postgres::Client;

use crate::harness::wait_until;
use crate::ledger;
use crate::liveness::STEP_BOUND;

async fn connect(url: &str) -> Client {
    match ledger::connect(url).await {
        Ok(client) => client,
        Err(error) => panic!("a session of the test: {error}"),
    }
}

/// A lock of the test that makes each write of one table wait, until it is released.
pub struct HeldWrites {
    url: String,
    holder: Client,
    holder_pid: i32,
}

impl HeldWrites {
    /// Each write of `perennial.<table>` waits from here on.
    pub async fn hold(url: &str, table: &str) -> HeldWrites {
        let holder = connect(url).await;
        // The scenario database ends a session that idles in a transaction; this session does so on purpose.
        let lock = format!(
            "BEGIN; \
             SET LOCAL idle_in_transaction_session_timeout = '0'; \
             LOCK TABLE perennial.{table} IN SHARE MODE"
        );
        if let Err(error) = holder.batch_execute(&lock).await {
            panic!("hold the writes of {table}: {error}");
        }
        let holder_pid = match holder.query_one("SELECT pg_backend_pid()", &[]).await {
            Ok(row) => row.get(0),
            Err(error) => panic!("read the session of the lock: {error}"),
        };
        HeldWrites {
            url: url.to_owned(),
            holder,
            holder_pid,
        }
    }

    /// Wait until a session waits for this lock in a statement whose text holds `statement`. End that session.
    pub async fn end_waiting_session(&self, statement: &str) {
        let waiting = wait_until(
            async || self.waiting_session(statement).await,
            STEP_BOUND,
            &format!("a session that waits in a statement with {statement}"),
        )
        .await;
        end_session(&self.url, waiting).await;
    }

    async fn waiting_session(&self, statement: &str) -> Option<i32> {
        let client = connect(&self.url).await;
        match client
            .query_opt(
                "SELECT pid FROM pg_stat_activity \
                 WHERE position($1 IN query) > 0 AND $2 = ANY(pg_blocking_pids(pid)) LIMIT 1",
                &[&statement, &self.holder_pid],
            )
            .await
        {
            Ok(row) => row.map(|row| row.get(0)),
            Err(error) => panic!("find a session that waits for the lock: {error}"),
        }
    }

    /// The writes go on.
    pub async fn release(self) {
        if let Err(error) = self.holder.batch_execute("COMMIT").await {
            panic!("release the lock: {error}");
        }
    }
}

/// End the session `backend_pid` at the server, and wait until it is gone.
pub async fn end_session(url: &str, backend_pid: i32) {
    let client = connect(url).await;
    let ended: bool = match client
        .query_one("SELECT pg_terminate_backend($1)", &[&backend_pid])
        .await
    {
        Ok(row) => row.get(0),
        Err(error) => panic!("end the session {backend_pid}: {error}"),
    };
    assert!(ended, "the session {backend_pid} had ended before");
    wait_until(
        async || match client
            .query(
                "SELECT 1 FROM pg_stat_activity WHERE pid = $1",
                &[&backend_pid],
            )
            .await
        {
            Ok(rows) => rows.is_empty().then_some(()),
            Err(error) => panic!("read the session {backend_pid}: {error}"),
        },
        STEP_BOUND,
        &format!("the end of the session {backend_pid}"),
    )
    .await;
}
